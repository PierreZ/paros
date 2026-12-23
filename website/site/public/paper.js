// The player of the paper walkthroughs (/paxos/papers/<paper>/<topic>/), and on
// their index the link to the page that the reader opened last.
//
// A scene (src/papers/<paper>/<scene>.ts) is a drawing of an idea of the
// paper, one step at a time. It is not a run of paros-consensus, and each
// player says so. The page holds the drawing of every step, made at build
// time (`frames` in src/lib/papers.mjs, inlined as #paper-scenes), so this
// script only shows it: no protocol logic and no op is read here.
//
// `<div data-scene="<name>">` becomes the player. `VIEWS` has one drawing for
// each kind of scene:
//   stage     the actors on a grid of HTML boxes (the text keeps its size on a
//             phone), the groups as titled frames, and the messages as wires of
//             an SVG. In a step its messages fly together, a lost one stops
//             half-way with ✕, then the boxes change. The wires of the step
//             stay until the next one. A wire never crosses a box: it runs
//             between the rows, and in the lanes between the columns.
//   chart     horizontal bars, or lines on one pair of axes, with a table of
//             every value
//   timeline  spans on lanes, with pins and ticks
//
// Controls: Play or Pause, Back, Next, Restart, and one mark for each step that
// jumps to it. In the panel the left and right arrow keys move one step, Home and
// End go to the first and the last one, and Space on the panel is Play. Nothing
// moves before the reader presses Play or Next, a hidden page stops the player,
// one player plays at a time, and with reduced motion there is no Play and each
// step appears complete. The address ?speed=8 plays 8 times as fast (the smoke
// test); it never starts the player.
//
// The pages change like slides, and only when the reader asks: the left and right
// arrow keys and a swipe follow the links of the pager (those of the bar at the
// bottom, which is on every page and shown on a phone). A player, a field and a box
// that scrolls sideways keep their keys and their swipe. The last step of the last
// scene of a page has the link "Next page".
//
// On the index: the open chapters and "Short path only" stay in this browser.
// Without storage they work until the page closes.
(function () {
  function read(key) { try { return window.localStorage.getItem(key); } catch (e) { return null; /* storage blocked */ } }
  function keep(key, value) { try { window.localStorage.setItem(key, value); } catch (e) { /* storage blocked */ } }
  // The page that the reader opened last: its address, in this browser only.
  var KEY = "paros-paper";
  var resume = document.querySelector("[data-paper-continue]");
  if (resume) {
    var place = read(KEY);
    chapters(place);
    document.querySelectorAll(".paper-topics a").forEach(function (a) {
      if (a.pathname !== place) return;
      resume.lastElementChild.href = a.href;
      resume.lastElementChild.textContent = a.textContent;
      resume.hidden = false;
    });
  }
  // The chapters of the index. An open one stays open, and the one of the page
  // `place` opens when the reader did not close it. With the short path only, each
  // part that has core pages shows them alone, in open chapters.
  function chapters(place) {
    var OPEN = "paros-paper-open", SHORT = "paros-paper-short";
    var all = Array.from(document.querySelectorAll(".paper-chapter")), open = {}, short = false;
    try { open = JSON.parse(read(OPEN)) || {}; } catch (e) { /* not ours */ }
    all.forEach(function (c) {
      var id = c.dataset.chapter;
      if (!(id in open)) open[id] = c.open || Array.from(c.querySelectorAll("a")).some(function (a) { return a.pathname === place; });
      // The click comes before the change, from a key too.
      c.querySelector("summary").addEventListener("click", function () {
        if (short) return;
        open[id] = !c.open;
        keep(OPEN, JSON.stringify(open));
      });
    });
    function show() {
      all.forEach(function (c) {
        var cut = short && c.closest("[data-core]"), core = c.querySelector("li[data-core]");
        c.querySelectorAll("li").forEach(function (li) { li.hidden = !!cut && !li.hasAttribute("data-core"); });
        c.hidden = !!cut && !core;
        c.open = cut ? !!core : !!open[c.dataset.chapter];
      });
    }
    var box = document.querySelector("[data-paper-short]"), button = box && box.querySelector("button");
    if (button) {
      box.hidden = false;
      short = read(SHORT) === "1";
      button.setAttribute("aria-pressed", short);
      button.addEventListener("click", function () {
        short = !short;
        keep(SHORT, short ? "1" : "0");
        button.setAttribute("aria-pressed", short);
        show();
      });
    }
    show();
  }

  var data = document.getElementById("paper-scenes");
  if (!data) return;
  keep(KEY, window.location.pathname);
  turnPages();

  // Whether `e` is in a box that scrolls sideways: its keys and its swipe are its own.
  function sideways(e) {
    for (; e && e !== document.body && e.nodeType === 1; e = e.parentElement) {
      if (e.scrollWidth > e.clientWidth + 1 && /auto|scroll/.test(getComputedStyle(e).overflowX)) return true;
    }
    return false;
  }

  // The pages before and after, by a key or a swipe.
  function turnPages() {
    // One turn for each page: a second key during the load would start the load
    // again. A page that comes back from the memory of the browser turns again.
    var turned = false;
    window.addEventListener("pageshow", function () { turned = false; });
    function turn(rel) {
      var a = document.querySelector('.paper-foot a[rel="' + rel + '"]');
      if (!a || turned) return;
      turned = true;
      window.location.href = a.href;
    }
    // Whether the reader is in something that uses the arrow keys or the swipe: a
    // player, a field, a summary, or a box that scrolls sideways.
    function busy(e) {
      return !!e && (!!(e.closest && e.closest(".paper-scene, input, textarea, select, summary, [contenteditable]")) || sideways(e));
    }
    // A click in a box that scrolls gives it the keys but not the focus, so the
    // place of the last click counts until the focus moves.
    var pressed = null;
    document.addEventListener("pointerdown", function (e) { pressed = e.target; });
    document.addEventListener("focusin", function () { pressed = null; });
    document.addEventListener("keydown", function (e) {
      if (e.defaultPrevented || e.repeat || e.altKey || e.ctrlKey || e.metaKey || e.shiftKey || busy(e.target) || busy(pressed)) return;
      if (e.key === "ArrowRight") turn("next");
      else if (e.key === "ArrowLeft") turn("prev");
    });
    // One finger, far, flat and quick. The edges of the screen belong to the
    // browser (its own "back"), and so does a page that is zoomed in. Elsewhere
    // public/paper-pages.css turns the swipe of the browser off, so one swipe is
    // one change of page.
    var EDGE = 24, FAR = 60, QUICK = 700, from = null;
    document.addEventListener("touchstart", function (e) {
      var t = e.touches[0], zoom = window.visualViewport && window.visualViewport.scale > 1.05;
      from = e.touches.length > 1 || zoom || t.clientX < EDGE || t.clientX > window.innerWidth - EDGE || busy(e.target)
        ? null : { x: t.clientX, y: t.clientY, at: e.timeStamp };
    }, { passive: true });
    document.addEventListener("touchcancel", function () { from = null; }, { passive: true });
    document.addEventListener("touchend", function (e) {
      if (!from || e.touches.length) return;
      var t = e.changedTouches[0], dx = t.clientX - from.x, dy = t.clientY - from.y, quick = e.timeStamp - from.at < QUICK;
      from = null;
      var picked = window.getSelection && String(window.getSelection());
      if (quick && !picked && Math.abs(dx) > FAR && Math.abs(dx) > 2 * Math.abs(dy)) turn(dx < 0 ? "next" : "prev");
    }, { passive: true });
  }

  data = JSON.parse(data.textContent);
  var SVG = "http://www.w3.org/2000/svg";
  var MOVE = 1100;     // ms for the messages of a step to cross
  var SETTLE = 250;    // ms of a step with no message
  var SAME = 900;      // ms of rest after a step that keeps its caption
  var reduced = window.matchMedia && window.matchMedia("(prefers-reduced-motion: reduce)").matches;
  var speed = parseFloat(new URLSearchParams(window.location.search).get("speed"));
  if (!(speed > 0)) speed = 1;
  var players = [];

  function el(tag, cls, text) {
    var e = document.createElement(tag);
    if (cls) e.className = cls;
    if (text != null) e.textContent = text;
    return e;
  }
  function svg(tag, attrs, text) {
    var e = document.createElementNS(SVG, tag);
    Object.keys(attrs).forEach(function (k) { e.setAttribute(k, attrs[k]); });
    if (text != null) e.textContent = text;
    return e;
  }
  // The time to read a caption, as in the story (public/story.js).
  function readMs(text) {
    var n = (text || "").split(/\s+/).filter(Boolean).length;
    return Math.min(9000, Math.max(2200, 330 * n));
  }
  // Text with `code` in backticks.
  function rich(box, text) {
    box.textContent = "";
    text.split("`").forEach(function (part, k) {
      if (part) box.appendChild(k % 2 ? el("code", null, part) : document.createTextNode(part));
    });
  }

  function print(n) { return n.toLocaleString("en-US"); }
  function css(e, values) { Object.keys(values).forEach(function (k) { e.style[k] = typeof values[k] === "number" ? values[k] + "px" : values[k]; }); }
  function overlap(a, b) {
    return Math.max(0, Math.min(a.r, b.r) - Math.max(a.l, b.l)) * Math.max(0, Math.min(a.b, b.b) - Math.max(a.t, b.t));
  }
  // Puts the box `e` where it hides the least. `spots` are middles with their
  // own cost, `taken` the rectangles to keep free with their weights, and the box
  // stays in `w` x `h`.
  function settle(e, spots, taken, w, h) {
    var ew = e.offsetWidth, eh = e.offsetHeight, best = null, cost = Infinity;
    spots.forEach(function (p) {
      var l = Math.max(2, Math.min(w - ew - 2, p.x - ew / 2)), t = Math.max(2, Math.min(h - eh - 2, p.y - eh / 2));
      var r = { l: l, r: l + ew, t: t, b: t + eh }, n = p.cost;
      taken.forEach(function (o) { n += o.w * overlap(r, o.r); });
      if (n < cost) { cost = n; best = r; }
    });
    css(e, { left: best.l, top: best.t });
    return best;
  }
  // The names of the marks that the steps of a scene use.
  function markKey(scene, entry) {
    Object.keys(data.states).forEach(function (s) {
      var used = scene.steps.some(function (step) {
        return Object.keys(step.state.marks).some(function (id) { return step.state.marks[id] === s; });
      });
      if (used && data.states[s]) entry(data.states[s], "paper-mark " + s, (scene.marks || {})[s] || s);
    });
  }

  // A view draws one scene in `stage`. It returns:
  //   layout()  measures, for a new width
  //   begin(n)  the start of the move to step `n`; true when messages fly
  //   fly(t)    the move, from 0 to 1
  //   still(n)  step `n` at its end (-1: before the first step)
  // `entry(sign, class, name)` adds a line to the key, and `below(e)` puts an
  // element under the drawing.
  var VIEWS = {};

  // ---- the stage ----

  VIEWS.stage = function (scene, stage, entry, below) {
    // Bottom to top: the wires, the arrow heads, the frames of the groups (their
    // titles stay readable), the boxes and the labels.
    var wires = svg("svg", { class: "paper-layer" });
    var heads = svg("svg", { class: "paper-layer" });
    var frames = el("div", "paper-layer");
    var grid = el("div", "paper-grid");
    var labels = el("div", "paper-layer");
    var cols = scene.grid[0], gap = cols > 4 ? 12 : 16;
    grid.style.gridTemplateColumns = "repeat(" + cols + ", minmax(0, 1fr))";
    grid.style.columnGap = gap + "px";
    [wires, heads, frames, grid, labels].forEach(function (x) { stage.appendChild(x); });

    var boxes = {}, rowOf = {}, groupBoxes = {};
    // The rows with the title of a group over them, and under them.
    var over = {}, under = {};
    scene.actors.forEach(function (a) {
      var b = el("div", "paper-actor " + a.kind);
      b.dataset.actor = a.id;
      b.style.gridColumn = a.at[0] + 1;
      b.style.gridRow = a.at[1] + 1;
      grid.appendChild(b);
      boxes[a.id] = b;
      rowOf[a.id] = a.at[1];
    });
    scene.groups.forEach(function (g) {
      var b = el("div", "paper-group");
      b.dataset.group = g.id;
      b.appendChild(el("span", "paper-group-title"));
      frames.appendChild(b);
      groupBoxes[g.id] = b;
      // A group of one column has its title under it, so it never meets the
      // title of a row.
      var all = scene.actors.filter(function (a) { return g.members.indexOf(a.id) >= 0; });
      var rows = all.map(function (a) { return a.at[1]; });
      g.column = all.length > 1 && all.every(function (a) { return a.at[0] === all[0].at[0]; });
      if (g.column) under[Math.max.apply(null, rows)] = true; else over[Math.min.apply(null, rows)] = true;
    });
    // Room for an arrow head between a title and the boxes, and for the wires
    // between a title and the row above it.
    scene.actors.forEach(function (a) {
      if (over[a.at[1]]) boxes[a.id].style.marginTop = "16px";
      if (under[a.at[1]]) boxes[a.id].style.marginBottom = "16px";
    });

    // The key: the lit sets of the step, then the kinds and the marks of the scene.
    var sets = Object.keys(scene.sets), litKey = el("p", "paper-key paper-lit");
    if (sets.length) below(litKey);
    Object.keys(data.kinds).forEach(function (k) {
      if (data.kinds[k] && scene.actors.some(function (a) { return a.kind === k; })) entry(data.kinds[k], "paper-tag", k.replace("-", " "));
    });
    markKey(scene, entry);
    Object.keys(data.cells).forEach(function (s) {
      var used = scene.steps.some(function (step) {
        return Object.keys(step.state.slots).some(function (id) { return step.state.slots[id].some(function (c) { return c.state === s; }); });
      });
      if (used) entry(data.cells[s], "paper-mark " + s, s);
    });
    if (scene.steps.some(function (step) { return step.msgs.some(function (m) { return m.lost; }); })) entry("✕", "paper-mark lost", "lost message");
    // The names of the two kinds of path, when the scene has both.
    var paths = [false, true].map(function (dashed) {
      return scene.steps.some(function (step) { return step.msgs.some(function (m) { return !!m.dashed === dashed; }); });
    });
    if (paths[0] && paths[1]) [false, true].forEach(function (dashed, k) {
      var s = svg("svg", { class: "paper-sample", width: 26, height: 10 });
      s.appendChild(svg("path", { d: "M0 5 H26", class: "paper-wire" + (dashed ? " dashed" : "") }));
      entry(s, "", (scene.paths || ["path 1", "path 2"])[k]);
    });

    var last = scene.steps.length - 1, width = 0, flights = [];
    function stateAt(n) { return n < 0 ? scene.start : scene.steps[n].state; }
    function setsOf(id, st) { return sets.filter(function (s) { return st.lit[s] && st.lit[s].ids.indexOf(id) >= 0; }); }

    // A slot. A long text breaks between its words, and only when it is wider than
    // the box; a word breaks when it alone is wider ("4-1002:" stays whole).
    function cell(c) {
      var e = el("span", "paper-slot " + (c.state || "")), text = (c.label || "\u00a0") + (data.cells[c.state] || "");
      if (!/[ -]/.test(text)) { e.textContent = text; return e; }
      text.split(" ").forEach(function (word, k) {
        if (k) e.appendChild(document.createTextNode(" "));
        e.appendChild(el("span", "paper-word", word));
      });
      return e;
    }
    // Slots on more than one row start at the left, like a list, and stand in
    // columns when that takes no more rows.
    function tidy(row) {
      var all = Array.from(row.children), tops = {};
      all.forEach(function (e) { tops[e.offsetTop] = true; });
      var rows = Object.keys(tops).length, wide = Math.max.apply(null, all.map(function (e) { return e.offsetWidth; }));
      var n = Math.floor((row.clientWidth + 2) / (wide + 2));
      if (rows < 2) return;
      row.style.justifyContent = "flex-start";
      if (n < 2 || Math.ceil(all.length / n) > rows) return;
      row.style.display = "grid";
      row.style.gridTemplateColumns = "repeat(" + n + ", minmax(0, 1fr))";
    }

    function fill(a, st) {
      var b = boxes[a.id], mark = st.marks[a.id] || "idle", lit = setsOf(a.id, st);
      b.textContent = "";
      b.className = "paper-actor " + a.kind + " " + mark + (lit.length ? " lit" : "") + (lit.length > 1 ? " both" : "");
      b.style.visibility = st.hidden[a.id] ? "hidden" : "";
      var name = el("div", "paper-name");
      if (data.kinds[a.kind]) name.appendChild(el("span", "paper-tag", data.kinds[a.kind]));
      name.appendChild(el("span", "paper-label", a.label));
      var signs = el("span", "paper-signs");
      if (data.states[mark]) signs.appendChild(el("span", "paper-mark " + mark, data.states[mark]));
      if (lit.length) signs.appendChild(el("span", "paper-mark", (lit.length > 1 ? "∩" : "") + lit.map(function (s) { return scene.sets[s]; }).join("")));
      if (signs.firstChild) name.appendChild(signs);
      b.appendChild(name);
      // A mark with no room next to its label sits on the corner of the box.
      var label = signs.previousSibling;
      if (label && label.offsetHeight && signs.offsetTop >= label.offsetTop + label.offsetHeight) name.classList.add("corner");
      (st.lines[a.id] || []).forEach(function (line) { b.appendChild(el("div", "paper-line", line)); });
      if (st.slots[a.id]) {
        var row = el("div", "paper-slots");
        st.slots[a.id].forEach(function (c) { row.appendChild(cell(c)); });
        b.appendChild(row);
        tidy(row);
      }
      if (st.meters[a.id]) {
        var bar = el("div", "paper-meter");
        bar.appendChild(el("span")).style.width = 100 * st.meters[a.id].value + "%";
        b.appendChild(bar);
        b.appendChild(el("div", "paper-line", st.meters[a.id].label));
      }
    }
    function fillLit(st) {
      litKey.textContent = "";
      var both = {};
      sets.forEach(function (s) {
        if (!st.lit[s]) return;
        var e = litKey.appendChild(el("span"));
        e.appendChild(el("span", "paper-mark", scene.sets[s]));
        e.appendChild(document.createTextNode(" " + st.lit[s].title));
      });
      scene.actors.forEach(function (a) { var l = setsOf(a.id, st); if (l.length > 1) both[a.label] = true; });
      if (Object.keys(both).length) {
        var e = litKey.appendChild(el("span"));
        e.appendChild(el("span", "paper-mark", "∩"));
        e.appendChild(document.createTextNode(" in more than one: " + Object.keys(both).join(", ")));
      }
    }

    // The boxes and the frames of a drawing. `compare`: the boxes that differ
    // from the drawing before are marked as changed.
    function draw(st, compare) {
      scene.actors.forEach(function (a) {
        var old = boxes[a.id].textContent;
        fill(a, st);
        if (compare) boxes[a.id].classList.toggle("changed", old !== boxes[a.id].textContent);
      });
      scene.groups.forEach(function (g) {
        var b = groupBoxes[g.id], mark = st.marks[g.id] || "idle";
        b.className = "paper-group " + mark + (g.column ? " column" : "");
        b.style.visibility = st.hidden[g.id] ? "hidden" : "";
        var t = b.firstChild;
        t.textContent = st.titles[g.id] || g.title;
        if (data.states[mark]) t.appendChild(el("span", "paper-mark " + mark, " " + data.states[mark]));
      });
      fillLit(st);
    }

    function rect(b) {
      return { l: b.offsetLeft, t: b.offsetTop, r: b.offsetLeft + b.offsetWidth, b: b.offsetTop + b.offsetHeight,
        x: b.offsetLeft + b.offsetWidth / 2, y: b.offsetTop + b.offsetHeight / 2 };
    }

    // Each box keeps the height of its fullest step, so the drawing does not
    // move from one step to the next.
    function layout() {
      width = stage.clientWidth;
      scene.actors.forEach(function (a) { boxes[a.id].style.minHeight = ""; });
      litKey.style.minHeight = "";
      grid.style.alignItems = "start";
      var tall = {}, high = 0;
      for (var k = -1; k <= last; k++) {
        draw(stateAt(k));
        high = Math.max(high, litKey.offsetHeight);
        scene.actors.forEach(function (a) { tall[a.id] = Math.max(tall[a.id] || 0, boxes[a.id].offsetHeight); });
      }
      grid.style.alignItems = "";
      litKey.style.minHeight = high + "px";
      scene.actors.forEach(function (a) { boxes[a.id].style.minHeight = tall[a.id] + "px"; });
      scene.groups.forEach(function (g) {
        var all = g.members.map(function (m) { return rect(boxes[m]); });
        var l = Math.min.apply(null, all.map(function (r) { return r.l; })), r = Math.max.apply(null, all.map(function (x) { return x.r; }));
        var t = Math.min.apply(null, all.map(function (x) { return x.t; })), b = Math.max.apply(null, all.map(function (x) { return x.b; }));
        var px = g.column ? 3 : 5, pt = g.column ? 4 : 21, pb = g.column ? 21 : 5;
        css(groupBoxes[g.id], { left: l - px, top: t - pt, width: r - l + 2 * px, height: b - t + pt + pb });
      });
    }

    // ---- the wires ----

    // A line through the points, with round corners.
    function path(points) {
      var d = "M" + points[0].x + " " + points[0].y;
      for (var k = 1; k < points.length - 1; k++) {
        var p = points[k], ends = [points[k - 1], points[k + 1]].map(function (o) {
          var len = Math.hypot(o.x - p.x, o.y - p.y) || 1, r = Math.min(8, len / 2) / len;
          return (p.x + (o.x - p.x) * r) + " " + (p.y + (o.y - p.y) * r);
        });
        d += " L" + ends[0] + " Q" + p.x + " " + p.y + " " + ends[1];
      }
      p = points[points.length - 1];
      return d + " L" + p.x + " " + p.y;
    }
    // The way of a message. In one row: an arc over the boxes (to the right) or
    // under them (to the left). Between two rows: it leaves and enters a box at
    // its top or bottom, runs between the rows, and goes through each row on its
    // way in a lane between two columns, at a side, or where no box is.
    function route(m, visible, back, titles) {
      var a = rect(boxes[m.from]), b = rect(boxes[m.to]), ra = rowOf[m.from], rb = rowOf[m.to];
      if (ra === rb) {
        var right = b.x > a.x, y0 = right ? a.t - 2 : a.b + 2, y2 = right ? b.t - 2 : b.b + 2;
        return "M" + a.x + " " + y0 + " Q" + (a.x + b.x) / 2 + " " + (right ? Math.min(y0, y2) - 34 : Math.max(y0, y2) + 34) + " " + b.x + " " + y2;
      }
      var down = rb > ra, dir = down ? 1 : -1;
      function above(row, t) { return t - (over[row] ? 33 : 9); }
      function below(row, b) { return b + (under[row] ? 33 : 9); }
      var column = (width - 20 - gap * (cols - 1)) / cols;
      // Each row on the way that has a box: the lanes, and the shortest way
      // through them so far.
      var ways = [{ x: a.x, cost: 0, points: [] }];
      for (var row = ra + dir; row !== rb; row += dir) {
        var inRow = visible.filter(function (v) { return v.row === row; });
        if (!inRow.length) continue;
        var t = Math.min.apply(null, inRow.map(function (v) { return v.t; })), bottom = Math.max.apply(null, inRow.map(function (v) { return v.b; }));
        var line = a.x + (b.x - a.x) * ((t + bottom) / 2 - a.y) / (b.y - a.y);
        var xs = [line];
        for (var c = 0; c <= cols; c++) {
          xs.push(c === 0 ? 5 : c === cols ? width - 5 : 10 + c * (column + gap) - gap / 2 + 2 * dir);
          if (c < cols) xs.push(10 + c * (column + gap) + column / 2);
        }
        ways = xs.filter(function (x) { return inRow.every(function (v) { return x < v.l - 3 || x > v.r + 3; }); }).map(function (x) {
          var from = ways.reduce(function (best, w) { return w.cost + Math.abs(w.x - x) < best.cost + Math.abs(best.x - x) ? w : best; });
          var y = [above(row, t), below(row, bottom)];
          return { x: x, cost: from.cost + Math.abs(from.x - x) + Math.abs(x - line) / 10,
            points: from.points.concat([{ x: x, y: y[down ? 0 : 1] }, { x: x, y: y[down ? 1 : 0] }]) };
        });
      }
      var way = ways.reduce(function (best, w) { return w.cost + Math.abs(w.x - b.x) < best.cost + Math.abs(best.x - b.x) ? w : best; });
      // The end at a box: to the side of the point that the wire comes from.
      function port(r, x, top) {
        var most = Math.min(24, (r.r - r.l) / 2 - 10);
        var at = r.x + Math.max(-most, Math.min(most, (x - r.x) / 4)) + (back ? 6 * dir : 0);
        // Beside the title over the box, when the box has room there.
        if (top) titles.forEach(function (o) {
          var free = o.r + 8 + (back ? 3 * dir : 0);
          if (o.b > r.t - 24 && o.t < r.t && at > o.l - 6 && at < o.r + 6 && free <= r.r - 8) at = free;
        });
        return at;
      }
      var n = way.points.length, xa = port(a, n ? way.points[0].x : b.x, !down), xb = port(b, n ? way.points[n - 1].x : a.x, down);
      return path([{ x: xa, y: down ? a.b + 1 : a.t - 1 }, { x: xa, y: down ? below(ra, a.b) : above(ra, a.t) }]
        .concat(way.points, [{ x: xb, y: down ? above(rb, b.t) : below(rb, b.b) }, { x: xb, y: down ? b.t - 2 : b.b + 2 }]));
    }
    function point(f, t) {
      var p = f.path.getPointAtLength(t * f.len), q = f.path.getPointAtLength(Math.max(0, t * f.len - 2)), r = q;
      if (t * f.len < 2) { q = p; r = f.path.getPointAtLength(2); return { x: p.x, y: p.y, angle: Math.atan2(r.y - q.y, r.x - q.x) * 180 / Math.PI }; }
      return { x: p.x, y: p.y, angle: Math.atan2(p.y - q.y, p.x - q.x) * 180 / Math.PI };
    }
    function around(p, d) { return { l: p.x - d, r: p.x + d, t: p.y - d, b: p.y + d }; }

    // The wires of step `n`. One label stands for the messages with one text
    // that share a sender or a receiver.
    function wire(n) {
      wires.textContent = heads.textContent = labels.textContent = "";
      flights = [];
      if (n < 0 || !scene.steps[n].msgs.length) return;
      // What is in the drawing at the start or at the end of the step.
      var visible = scene.actors.filter(function (a) { return !stateAt(n - 1).hidden[a.id] || !stateAt(n).hidden[a.id]; })
        .map(function (a) { var r = rect(boxes[a.id]); r.row = rowOf[a.id]; return r; });
      var titles = [];
      [n, n - 1].forEach(function (k) {
        draw(stateAt(k));
        scene.groups.forEach(function (g) {
          if (stateAt(k).hidden[g.id]) return;
          var b = groupBoxes[g.id], r = b.firstChild.getBoundingClientRect(), s = stage.getBoundingClientRect();
          titles.push({ l: r.left - s.left - 2, r: r.right - s.left + 2, t: r.top - s.top, b: r.bottom - s.top });
        });
      });
      var msgs = scene.steps[n].msgs;
      flights = msgs.map(function (m) {
        var back = msgs.some(function (o) { return o.from === m.to && o.to === m.from; });
        var line = wires.appendChild(svg("path", { d: route(m, visible, back, titles), class: "paper-wire" + (m.lost ? " lost" : m.dashed ? " dashed" : "") }));
        var g = svg("g", { class: "paper-msg" + (m.lost ? " lost" : "") });
        g.appendChild(svg("path", { d: "M-10 -5 L1 0 L-10 5 Z" }));
        if (m.lost) g.appendChild(svg("text", { y: 6 }, "✕"));
        heads.appendChild(g);
        var f = { m: m, path: line, len: line.getTotalLength(), g: g, end: 1 };
        // A lost message stops half-way, where its ✕ hides no box and no title.
        if (m.lost) {
          f.end = [0.5, 0.45, 0.55, 0.4, 0.6, 0.35, 0.65, 0.3, 0.7, 0.25, 0.75].filter(function (t) {
            var r = around(point(f, t), 8);
            return visible.concat(titles).every(function (o) { return !overlap(r, o); });
          })[0] || 0.5;
        }
        return f;
      });
      var bunches = [];
      flights.forEach(function (f) {
        if (f.bunch) return;
        var bunch = f.bunch = [f];
        bunches.push(bunch);
        for (var k = 0; k < bunch.length; k++) flights.forEach(function (o) {
          if (!o.bunch && o.m.label === f.m.label && (o.m.from === bunch[k].m.from || o.m.to === bunch[k].m.to)) { o.bunch = bunch; bunch.push(o); }
        });
      });
      var taken = visible.map(function (r) { return { r: r, w: 3 }; }).concat(titles.map(function (r) { return { r: r, w: 20 }; }));
      flights.forEach(function (f) {
        // The head is behind the point where the wire ends.
        var p = point(f, f.end), q = point(f, Math.max(0, 1 - 6 / f.len));
        taken.push(f.m.lost ? { r: around(p, 8), w: 10 } : { r: around(q, 7), w: 14 });
      });
      bunches.forEach(function (bunch) {
        var tag = labels.appendChild(el("span", "paper-msg-label", bunch[0].m.label)), spots = [];
        bunch.forEach(function (f, k) {
          for (var t = 0.05; t < 0.96; t += 0.05) {
            var p = point(f, t);
            [0, -7, 7, -14, 14].forEach(function (dy) {
              spots.push({ x: p.x, y: p.y + dy, cost: 60 * Math.abs(t - 0.5) + 2 * Math.abs(dy) + 3 * Math.abs(k - (bunch.length - 1) / 2) });
            });
          }
        });
        taken.push({ r: settle(tag, spots, taken, width, stage.clientHeight), w: 20 });
      });
    }
    function fly(t) {
      flights.forEach(function (f) {
        var p = point(f, t * f.end), stopped = f.m.lost && t === 1;
        f.g.classList.toggle("stopped", stopped);
        f.g.setAttribute("transform", "translate(" + p.x + " " + p.y + ")" + (stopped ? "" : " rotate(" + p.angle + ")"));
      });
    }
    return {
      layout: layout,
      begin: function (n) { wire(n); draw(stateAt(n - 1)); return flights.length > 0; },
      fly: fly,
      still: function (n) { wire(n); draw(stateAt(n - 1)); draw(stateAt(n), n >= 0); fly(1); },
    };
  };

  // ---- the chart ----

  // The mark of the points of line `k`: a disc, a square, a triangle, a diamond, a
  // triangle on its point.
  function shape(k, x, y, r) {
    return ["M" + (x - r) + " " + y + " a" + r + " " + r + " 0 1 0 " + 2 * r + " 0 a" + r + " " + r + " 0 1 0 " + -2 * r + " 0",
      "M" + (x - r) + " " + (y - r) + " h" + 2 * r + " v" + 2 * r + " h" + -2 * r + " Z",
      "M" + x + " " + (y - r) + " l" + r + " " + 2 * r + " h" + -2 * r + " Z",
      "M" + x + " " + (y - r) + " l" + r + " " + r + " l" + -r + " " + r + " l" + -r + " " + -r + " Z",
      "M" + (x - r) + " " + (y - r) + " h" + 2 * r + " l" + -r + " " + 2 * r + " Z"][k];
  }
  var clips = 0;

  VIEWS.chart = function (scene, stage, entry, below) {
    var bars = scene.bars || [], lines = scene.lines || [], rules = scene.rules || [];
    var rows = {}, plot = null, key = {}, reveal = [], late = [];
    function withUnit(v) { return print(v) + (scene.unit ? " " + scene.unit : ""); }
    function about(b) { return b.about ? "≈ " : ""; }

    if (bars.length) {
      var box = stage.appendChild(el("div", "paper-bars"));
      bars.forEach(function (b) {
        var row = rows[b.id] = box.appendChild(el("div", "paper-bar"));
        row.dataset.bar = b.id;
        var top = row.appendChild(el("div", "paper-bar-top"));
        top.appendChild(el("span", "paper-text", b.label));
        top.appendChild(el("span", "paper-text paper-value", about(b) + withUnit(b.value)));
        row.appendChild(el("div", "paper-track")).appendChild(el("span"));
        if (b.note) row.appendChild(el("div", "paper-text paper-line", b.note));
      });
    }
    if (lines.length) {
      stage.appendChild(el("div", "paper-text paper-axis", scene.y ? scene.y + (scene.unit ? " (" + scene.unit + ")" : "") : scene.unit));
      plot = stage.appendChild(el("div", "paper-plot"));
      stage.appendChild(el("div", "paper-text paper-axis x", scene.x || ""));
      var names = el("p", "paper-key");
      lines.forEach(function (l, k) {
        var e = key[l.id] = names.appendChild(el("span")), s = e.appendChild(svg("svg", { class: "paper-sample", width: 34, height: 12 }));
        s.appendChild(svg("path", { d: "M1 6 H33", class: "paper-curve c" + k }));
        s.appendChild(svg("path", { d: shape(k, 17, 6, 4), class: "paper-dot" }));
        e.appendChild(document.createTextNode(" " + l.name));
      });
      below(names);
    }

    // Every value, for a reader who does not see the drawing or wants them all.
    var more = el("details", "paper-data"), table = el("table");
    // The keys scroll a wide table, in each browser, when it has the focus.
    table.tabIndex = 0;
    more.appendChild(el("summary", null, "Every value"));
    more.appendChild(el("div")).appendChild(table);
    function line(cells, head) {
      var tr = table.appendChild(el("tr"));
      cells.forEach(function (c, k) { tr.appendChild(el(head || !k ? "th" : "td", null, c)); });
    }
    if (bars.length) {
      line(["", scene.unit || "value"], true);
      bars.forEach(function (b) { line([b.label, about(b) + print(b.value)]); });
    }
    // A free line can have an x twice: one row for each point.
    if (lines.some(function (l) { return l.free; })) {
      line(["", scene.x || "x", scene.y || scene.unit || "y"], true);
      lines.forEach(function (l) { l.points.forEach(function (p) { line([l.name, print(p[0]), print(p[1])]); }); });
    } else if (lines.length) {
      line([scene.x || "x"].concat(lines.map(function (l) { return l.name; })), true);
      var all = {};
      lines.forEach(function (l) { l.points.forEach(function (p) { all[p[0]] = true; }); });
      Object.keys(all).map(Number).sort(function (a, b) { return a - b; }).forEach(function (x) {
        line([print(x)].concat(lines.map(function (l) {
          var p = l.points.filter(function (q) { return q[0] === x; })[0];
          return p ? print(p[1]) : "–";
        })));
      });
    }
    rules.forEach(function (r) { line([r.label, withUnit(r.value)]); });
    below(more);

    // The plot of a drawing; the lines of `fresh` appear from left to right.
    function draw(st, fresh, marked) {
      reveal = [];
      late = [];
      bars.forEach(function (b) {
        var row = rows[b.id], on = !st.hidden[b.id], size = 100 * b.value / scene.max, fillBar = row.querySelector(".paper-track span");
        row.style.visibility = on ? "" : "hidden";
        row.classList.toggle("changed", !!fresh[b.id]);
        fillBar.style.width = size + "%";
        if (fresh[b.id]) reveal.push(function (t) { fillBar.style.width = t * size + "%"; });
      });
      if (!plot) return;
      plot.textContent = "";
      lines.forEach(function (l) { key[l.id].style.visibility = st.hidden[l.id] ? "hidden" : ""; });
      var w = plot.clientWidth, h = plot.clientHeight, taken = [], limits = [];
      function text(cls, value) { return plot.appendChild(el("span", "paper-text " + cls, value)); }
      var ys = [0, scene.max / 2, scene.max].map(function (v) { var e = text("paper-tick", print(v)); return { v: v, e: e }; });
      var left = Math.max.apply(null, ys.map(function (y) { return y.e.offsetWidth; })) + 6, right = w - 8, top = 8, floor = h - 20;
      var xs = [].concat.apply([], lines.map(function (l) { return l.points.map(function (p) { return p[0]; }); })).sort(function (a, b) { return a - b; });
      var x0 = xs[0], x1 = xs[xs.length - 1];
      function px(x) { return left + 8 + (right - left - 16) * (x1 > x0 ? (x - x0) / (x1 - x0) : 0.5); }
      function py(y) { return floor - (floor - top) * y / scene.max; }
      var art = svg("svg", { class: "paper-layer" });
      plot.insertBefore(art, plot.firstChild);
      ys.forEach(function (y) {
        css(y.e, { left: left - 6 - y.e.offsetWidth, top: py(y.v) - 7 });
        art.appendChild(svg("path", { d: "M" + left + " " + py(y.v) + " H" + right, class: "paper-rule" + (y.v ? "" : " base") }));
      });
      // The last x has its number, then each other one that has room.
      var used = [];
      [x1].concat(xs).forEach(function (x) {
        var e = text("paper-tick", print(x)), half = e.offsetWidth / 2, l = Math.min(w - 2 * half, px(x) - half);
        if (used.some(function (u) { return l < u.r + 8 && l + 2 * half > u.l - 8; })) { plot.removeChild(e); return; }
        used.push({ l: l, r: l + 2 * half });
        css(e, { left: l, top: floor + 5 });
      });
      // A limit: its line behind the curves, and its label on it.
      rules.forEach(function (r) {
        if (st.hidden[r.id]) return;
        var y = py(r.value), rule = art.appendChild(svg("path", { d: "M" + left + " " + y + " H" + right, class: "paper-limit" }));
        rule.dataset.rule = r.id;
        limits.push({ y: y, text: r.label + " " + print(r.value), late: fresh[r.id] });
        if (fresh[r.id]) late.push(rule);
        taken.push({ r: { l: left, r: right, t: y - 1, b: y + 1 }, w: 1 });
      });
      var values = [];
      lines.forEach(function (l, k) {
        if (st.hidden[l.id]) return;
        var clip = "paper-clip-" + ++clips, c = art.appendChild(svg("clipPath", { id: clip }));
        var r = c.appendChild(svg("rect", { x: 0, y: -10, width: w, height: h + 20 }));
        var g = art.appendChild(svg("g", { "clip-path": "url(#" + clip + ")" }));
        g.appendChild(svg("path", { d: "M" + l.points.map(function (p) { return px(p[0]) + " " + py(p[1]); }).join(" L"), class: "paper-curve c" + k }));
        l.points.forEach(function (p, at) {
          var x = px(p[0]), y = py(p[1]), notes = st.points[l.id] || {}, noted = Object.prototype.hasOwnProperty.call(notes, at);
          g.appendChild(svg("path", { d: shape(k, x, y, 4), class: "paper-dot" }));
          taken.push({ r: { l: x - 6, r: x + 6, t: y - 6, b: y + 6 }, w: 3 });
          // The line itself, at some places between two points.
          if (at) for (var s = 1; s < 8; s++) {
            var o = l.points[at - 1], mx = px(o[0]) + (x - px(o[0])) * s / 8, my = py(o[1]) + (y - py(o[1])) * s / 8;
            taken.push({ r: { l: mx - 3, r: mx + 3, t: my - 3, b: my + 3 }, w: 1 });
          }
          if (noted || at === l.points.length - 1) values.push({ x: x, y: y, v: p[1], note: noted ? notes[at] : "", noted: noted, late: fresh[l.id] || (noted && !((marked || {})[l.id] || {}).hasOwnProperty(at)) });
        });
        if (fresh[l.id]) reveal.push(function (t) { r.setAttribute("width", left + (w - left) * t); });
      });
      limits.forEach(function (r) {
        var e = text("paper-limit-label", r.text), half = e.offsetWidth / 2, spots = [];
        for (var k = 0; k <= 8; k++) [-9, 9].forEach(function (dy) {
          spots.push({ x: right - half - (right - left - 2 * half) * k / 8, y: r.y + dy, cost: 2 * k + (dy > 0 ? 3 : 0) });
        });
        taken.push({ r: settle(e, spots, taken, w, floor), w: 20 });
        if (r.late) late.push(e);
      });
      values.forEach(function (v) {
        if (v.noted) {
          var ring = art.appendChild(svg("path", { d: shape(0, v.x, v.y, 8), class: "paper-ring" }));
          if (v.late) late.push(ring);
        }
        var e = text("paper-point", ""), half, tall, spots = [];
        e.appendChild(el("b", null, print(v.v)));
        if (v.note) e.appendChild(document.createTextNode(" " + v.note));
        half = e.offsetWidth / 2;
        tall = e.offsetHeight / 2;
        [[0, -1], [0, 1], [-1, 0], [1, 0], [-1, -1], [1, -1], [-1, 1], [1, 1]].forEach(function (d, k) {
          [11, 20, 32].forEach(function (away) { spots.push({ x: v.x + d[0] * (half + away), y: v.y + d[1] * (tall + away), cost: k + away }); });
        });
        taken.push({ r: settle(e, spots, taken, w, floor), w: 20 });
        if (v.late) late.push(e);
      });
    }
    function show(n) {
      var before = n > 0 ? scene.steps[n - 1].state : scene.start, st = n < 0 ? scene.start : scene.steps[n].state, fresh = {};
      Object.keys(before.hidden).forEach(function (id) { if (!st.hidden[id]) fresh[id] = true; });
      draw(st, fresh, before.points);
    }
    function fly(t) {
      reveal.forEach(function (f) { f(t); });
      late.forEach(function (e) { e.style.visibility = t < 1 ? "hidden" : ""; });
    }
    return {
      layout: function () {},
      begin: function (n) { show(n); return reveal.length > 0; },
      fly: fly,
      still: function (n) { show(n); fly(1); },
    };
  };

  // ---- the timeline ----

  VIEWS.timeline = function (scene, stage, entry) {
    var last = scene.steps.length - 1, parts = {}, lanes = {}, arrows = [], x, reveal = [], late = [];
    markKey(scene, entry);
    // An open span has no end until a `close` (`frames` writes `open`).
    function open(s) { return s.open; }
    var links = {}, times = [].concat.apply([], scene.spans.map(function (s) { return open(s) ? [s.from] : [s.from, s.to]; }))
      .concat((scene.ticks || []).map(function (t) { return t.at; }));
    scene.steps.forEach(function (step) {
      Object.keys(step.state.ends).forEach(function (id) { times.push(step.state.ends[id]); });
      Object.keys(step.state.pins).forEach(function (id) { step.state.pins[id].forEach(function (p) { times.push(p.at); }); });
      Object.keys(step.state.links).forEach(function (id) { links[id + " " + step.state.links[id].label] = { key: id, link: step.state.links[id] }; });
    });
    var ragged = scene.spans.some(open), spanOf = {};
    scene.spans.forEach(function (s) { spanOf[s.id] = s; });
    var t0 = Math.min.apply(null, times), t1 = Math.max.apply(null, times);
    function stateAt(n) { return n < 0 ? scene.start : scene.steps[n].state; }
    function text(cls, value) { return stage.appendChild(el("span", "paper-text " + cls, value)); }
    // The first row of `rows` where `r` meets nothing.
    function rowFor(rows, r) {
      var k = 0;
      while ((rows[k] = rows[k] || []).some(function (o) { return r.l < o.r + 6 && r.r > o.l - 6; })) k++;
      rows[k].push(r);
      return k;
    }
    function gone(st, s) { return !!(st.hidden[s.id] || st.hidden[s.lane]); }
    // The right end of a span in a drawing: the edge, for one that is open.
    function endOf(s, st) {
      var end = open(s) ? st.ends[s.id] : s.to;
      return end == null ? stage.clientWidth - 4 : Math.max(x(end), x(s.from) + 8);
    }
    // Whether two spans of one lane need two rows. Spans that touch share one, and
    // an open span takes its room only in the steps that show both.
    function apart(a, b) {
      function meet(st) {
        var al = x(a.from), ar = endOf(a, st), bl = x(b.from), br = endOf(b, st);
        return al < br - 0.5 && bl < ar - 0.5;
      }
      if (!open(a) && !open(b)) return meet(scene.start);
      for (var k = -1; k <= last; k++) if (!gone(stateAt(k), a) && !gone(stateAt(k), b) && meet(stateAt(k))) return true;
      return false;
    }
    function touch(a, b) {
      function ends(s) { return [s.to].concat(scene.steps.map(function (step) { return step.state.ends[s.id]; })); }
      return ends(a).indexOf(b.from) >= 0 || ends(b).indexOf(a.from) >= 0;
    }
    function beside(a) { return x(spanOf[a.to].from) - endOf(spanOf[a.from], a.state) < 24; }
    function near(a, b) { return a.l < b.r + 6 && a.r > b.l - 6; }

    // Every span and pin has its place for the whole scene, so nothing moves
    // from one step to the next.
    function layout() {
      stage.textContent = "";
      parts = {};
      lanes = {};
      // The links of all steps, each in the first drawing that has it.
      arrows = Object.keys(links).map(function (id) {
        var key = links[id].key, a = links[id].link, at = scene.steps.findIndex(function (step) {
          return step.state.links[key] === a;
        });
        var two = scene.lanes.filter(function (l) { return l.id === spanOf[a.from].lane || l.id === spanOf[a.to].lane; });
        return { key: key, from: a.from, to: a.to, label: a.label, state: stateAt(at), lane: two[0].id };
      });
      var w = stage.clientWidth, y = 10;
      x = function (t) { return 14 + (w - 28 - (ragged ? 12 : 0)) * (t1 > t0 ? (t - t0) / (t1 - t0) : 0.5); };
      function middle(e, at) {
        var l = Math.max(4, Math.min(w - 4 - e.offsetWidth, at - e.offsetWidth / 2));
        e.style.left = l + "px";
        return { l: l, r: l + e.offsetWidth };
      }
      var tickRows = [], ticks = (scene.ticks || []).map(function (t) {
        var e = text("paper-tick", t.label), row = rowFor(tickRows, middle(e, x(t.at)));
        e.style.top = y + 16 * row + "px";
        return { x: x(t.at), y: y + 16 * row + 15 };
      });
      y += 16 * tickRows.length + (tickRows.length ? 4 : 0);
      scene.lanes.forEach(function (lane) {
        var name = lanes[lane.id] = text("paper-lane", lane.label);
        css(name, { left: 10, top: y });
        y += 18;
        var rows = [], spans = scene.spans.filter(function (s) { return s.lane === lane.id; }).sort(function (a, b) { return a.from - b.from; });
        spans.forEach(function (s) {
          var l = x(s.from), r = endOf(s, scene.start), p = parts[s.id] = { s: s, l: l, pins: {} };
          p.bar = stage.appendChild(el("div", "paper-span"));
          p.bar.dataset.span = s.id;
          if (open(s)) p.bar.appendChild(svg("svg", { class: "paper-ragged", width: 7, height: 16 })).appendChild(svg("path", { d: "M1 0 L6 4 L1 8 L6 12 L1 16" }));
          p.label = text("paper-span-label", s.label + " ✓");
          // The label of an open span starts with it, so it stays at the `close`.
          var out = middle(p.label, open(s) ? l + p.label.offsetWidth / 2 : (l + r) / 2);
          p.width = out.r - out.l;
          p.left = out.l;
          p.out = out;
          var all = { l: Math.min(l, out.l), r: Math.max(r, out.r) }, pins = [];
          for (var k = 0; k <= last; k++) (stateAt(k).pins[s.id] || []).forEach(function (pin) {
            var id = pin.at + " " + pin.label;
            if (p.pins[id]) return;
            pins.push(p.pins[id] = { e: text("paper-pin-label", pin.label), line: stage.appendChild(el("div", "paper-pin")), x: x(pin.at) });
          });
          // The labels stack over the bar, from the right pin to the left one.
          // Each takes the lowest row where it is on no other label, and where no
          // line of a pin goes through a label.
          // A lone pin has its label in the middle, more of them have flags.
          var sides = pins.length > 1 ? [1, 0, -1] : [0, 1, -1];
          p.levels = 0;
          pins.sort(function (a, b) { return b.x - a.x; }).forEach(function (pin, n) {
            var half = pin.e.offsetWidth / 2, done = pins.slice(0, n), at = middle(pin.e, pin.x), row = n;
            function hit(o, line) { return line > o.at.l - 3 && line < o.at.r + 3; }
            search: for (var k = 0; k <= n; k++) for (var side = 0; side < 3; side++) {
              var spot = middle(pin.e, pin.x + sides[side] * (half + 3));
              var free = done.every(function (o) {
                if (o.row === k) return spot.l > o.at.r + 6 || spot.r < o.at.l - 6;
                return o.row < k ? !hit(o, pin.x) : !hit({ at: spot }, o.x);
              });
              if (free) { at = spot; row = k; break search; }
            }
            pin.at = at;
            pin.row = row;
            pin.e.style.left = at.l + "px";
            p.levels = Math.max(p.levels, row + 1);
            all.l = Math.min(all.l, at.l);
            all.r = Math.max(all.r, at.r);
          });
          p.all = all;
          // The first row that has room. Next to a span that it touches, the label
          // may go one line down; elsewhere everything keeps its distance.
          for (p.row = 0; ; p.row++) {
            var mine = rows[p.row] = rows[p.row] || [];
            var next = mine.filter(function (o) { return touch(o.s, s) && !apart(o.s, s); });
            if (!mine.every(function (o) {
              if (apart(o.s, s) || (o.levels && p.levels && near(o.all, all))) return false;
              return next.length > 0 || (open(o.s) || open(s) ? !near(o.out, out) : !near(o.all, all));
            })) continue;
            p.line = 0;
            while (mine.some(function (o) { return o.line === p.line && near(o.out, out); })) p.line++;
            mine.push(p);
            break;
          }
        });
        rows.forEach(function (mine) {
          // An arc between two spans side by side goes over their bars.
          if (arrows.some(function (a) { return mine.indexOf(parts[a.from]) >= 0 && mine.indexOf(parts[a.to]) >= 0 && beside(a); })) y += 14;
          var lines = Math.max.apply(null, mine.map(function (p) { return p.line; }));
          var pins = 16 * Math.max.apply(null, mine.map(function (p) { return p.levels; }));
          mine.forEach(function (p) {
            var top = y + pins;
            p.y = top + 8;
            css(p.bar, { left: p.l, top: top });
            css(p.label, { left: p.left, top: top + 17 + 15 * p.line, width: Math.ceil(p.width) });
            Object.keys(p.pins).forEach(function (id) {
              var pin = p.pins[id], t = top - 16 * (pin.row + 1);
              pin.e.style.top = t + "px";
              css(pin.line, { left: pin.x - 1, top: t + 15, height: top + 14 - t - 15 });
            });
          });
          y += pins + 38 + 15 * lines;
        });
        // The labels of the links that leave or enter this lane first: a line of
        // their own, so they are on no other text.
        var bands = [];
        arrows.forEach(function (a) {
          if (a.lane !== lane.id || !a.label) return;
          var x0 = endOf(spanOf[a.from], a.state), x1 = x(spanOf[a.to].from);
          a.e = text("paper-link-label", a.label);
          a.e.style.top = y - 4 + 16 * rowFor(bands, middle(a.e, (x0 + x1) / 2)) + "px";
        });
        y += 16 * bands.length;
        y += 4;
      });
      var layer = svg("svg", { class: "paper-layer" });
      arrows.forEach(function (a) {
        a.g = layer.appendChild(svg("g", { class: "paper-link" }));
        a.g.dataset.link = a.key;
        var from = parts[a.from], to = parts[a.to], x0 = endOf(from.s, a.state), x1 = to.l, y0 = from.y, y1 = to.y, d, head;
        if (y0 === y1 && beside(a)) {
          // Side by side: an arc over the bars.
          var a0 = Math.max(from.l + 2, x0 - 10), a1 = x1 + 8;
          d = "M" + a0 + " " + (y0 - 8) + " Q" + (a0 + a1) / 2 + " " + (y0 - 24) + " " + a1 + " " + (y1 - 9);
          head = "M" + (a1 - 7) + " " + (y1 - 15) + " L" + a1 + " " + (y1 - 8) + " L" + (a1 + 2) + " " + (y1 - 17) + " Z";
        } else {
          var bend = Math.max(24, Math.abs(x1 - x0) / 2);
          d = "M" + x0 + " " + y0 + " C" + Math.min(w - 2, x0 + bend) + " " + y0 + " " + Math.max(2, x1 - bend) + " " + y1 + " " + (x1 - 6) + " " + y1;
          head = "M" + (x1 - 9) + " " + (y1 - 5) + " L" + x1 + " " + y1 + " L" + (x1 - 9) + " " + (y1 + 5) + " Z";
        }
        a.g.appendChild(svg("path", { d: d, class: "paper-link-line" }));
        a.g.appendChild(svg("path", { d: head, class: "paper-link-head" }));
      });
      if (arrows.length) stage.insertBefore(layer, stage.firstChild);
      ticks.forEach(function (t) { css(stage.insertBefore(el("div", "paper-tick-line"), stage.firstChild), { left: t.x, top: t.y, height: y - t.y }); });
      stage.style.height = y + "px";
    }
    function show(n) {
      var before = n > 0 ? stateAt(n - 1) : scene.start, st = stateAt(n);
      reveal = [];
      late = [];
      scene.lanes.forEach(function (lane) { lanes[lane.id].style.visibility = st.hidden[lane.id] ? "hidden" : ""; });
      arrows.forEach(function (a) {
        function has(state) {
          var l = state.links[a.key];
          return !!l && l.label === a.label && !gone(state, parts[a.from].s) && !gone(state, parts[a.to].s);
        }
        [a.g, a.e].forEach(function (e) {
          if (!e) return;
          e.style.visibility = has(st) ? "" : "hidden";
          if (has(st) && !has(before)) late.push(e);
        });
      });
      scene.spans.forEach(function (s) {
        var p = parts[s.id], mark = st.marks[s.id] || "idle", off = gone(st, s), fresh = n >= 0 && !off && gone(before, s);
        var wide = endOf(s, st) - p.l, was = endOf(s, before) - p.l, ended = open(s) && st.ends[s.id] != null;
        p.bar.className = "paper-span " + mark + (open(s) && !ended ? " open" : "") + (fresh || (n >= 0 && (mark !== (before.marks[s.id] || "idle") || wide !== was)) ? " changed" : "");
        p.label.textContent = s.label;
        if (data.states[mark]) p.label.appendChild(el("span", "paper-mark " + mark, " " + data.states[mark]));
        p.bar.style.visibility = p.label.style.visibility = off ? "hidden" : "";
        p.bar.style.width = wide + "px";
        if (fresh || (!off && wide !== was)) reveal.push(function (t) { p.bar.style.width = (fresh ? wide * t : was + (wide - was) * t) + "px"; });
        function has(state, id) { return (state.pins[s.id] || []).some(function (pin) { return pin.at + " " + pin.label === id; }); }
        Object.keys(p.pins).forEach(function (id) {
          var pin = p.pins[id], on = !off && has(st, id);
          pin.e.style.visibility = pin.line.style.visibility = on ? "" : "hidden";
          if (on && (fresh || !has(before, id))) late.push(pin.e, pin.line);
        });
      });
    }
    function fly(t) {
      reveal.forEach(function (f) { f(t); });
      late.forEach(function (e) { e.style.visibility = t < 1 ? "hidden" : ""; });
    }
    return {
      layout: layout,
      begin: function (n) { show(n); return reveal.length > 0; },
      fly: fly,
      still: function (n) { show(n); fly(1); },
    };
  };

  // `end`: the last scene of the page. Its last step links the next page.
  function player(mount, scene, end) {
    var panel = el("section", "panel paper-scene");
    panel.setAttribute("aria-label", "Drawing: " + scene.title);
    panel.tabIndex = -1;
    var head = el("div", "panel-head label");
    head.appendChild(el("span", "title", scene.title));
    var counter = el("span", "meta tnum");
    head.appendChild(counter);
    panel.appendChild(head);
    panel.appendChild(el("p", "paper-note", "A drawing of the paper, not a run of paros"));

    var stage = el("div", "paper-stage " + scene.kind);
    stage.setAttribute("role", "img");
    stage.setAttribute("aria-label", scene.title + ". The text below the drawing tells each step.");
    panel.appendChild(stage);
    var key = el("p", "paper-key");
    var view = VIEWS[scene.kind](scene, stage, function (sign, cls, name) {
      var e = key.appendChild(el("span"));
      if (sign.nodeType) e.appendChild(sign); else e.appendChild(el("span", cls, sign));
      e.appendChild(document.createTextNode(" " + name));
    }, function (e) { panel.appendChild(e); });
    if (key.firstChild) panel.appendChild(key);

    var says = el("p", "paper-says");
    says.setAttribute("aria-live", "polite");
    panel.appendChild(says);
    var controls = el("div", "paper-controls");
    // One mark for each step. They are one stop of the Tab key: the arrow keys of
    // the panel move from one to the next.
    var marks = el("div", "paper-steps");
    marks.setAttribute("role", "group");
    marks.setAttribute("aria-label", "The steps");
    var dots = scene.steps.map(function (_, k) {
      var b = marks.appendChild(el("button", "paper-step"));
      b.type = "button";
      b.setAttribute("aria-label", "Step " + (k + 1));
      b.addEventListener("click", function () { stop(); go(k, false); });
      return b;
    });
    panel.appendChild(marks);
    function button(cls, text, fn) {
      var b = el("button", cls, text);
      b.type = "button";
      b.addEventListener("click", fn);
      controls.appendChild(b);
      return b;
    }
    var playBtn = button("btn primary paper-play", "Play", function () { if (playing) stop(); else play(); });
    var backBtn = button("btn", "Back", function () { stop(); go(at - 1, false); });
    var nextBtn = button("btn", "Next", function () { stop(); go(at + 1, true); });
    // At the last step the link stands over the button, which is off.
    var follow = end && document.querySelector('.paper-foot a[rel="next"]'), onward = null;
    if (follow) {
      var slot = controls.appendChild(el("span", "paper-next"));
      slot.appendChild(nextBtn);
      onward = slot.appendChild(el("a", "btn", "Next page →"));
      onward.href = follow.getAttribute("href");
      onward.hidden = true;
    }
    var againBtn = button("btn", "Restart", restart);
    playBtn.hidden = reduced;
    panel.appendChild(controls);
    mount.textContent = "";
    mount.appendChild(panel);

    var FIRST = reduced ? 0 : -1;  // -1: the drawing before the first step
    var HINT = "Press Play, or press Next for one step at a time.";
    var last = scene.steps.length - 1;
    var at = FIRST;
    var playing = false;
    var moving = false;
    var timer = null;
    var token = 0;
    var width = 0;

    // The caption keeps the height of its longest text, so the buttons do not
    // move from one step to the next.
    function layout() {
      width = stage.clientWidth;
      if (!width) return;
      view.layout();
      // The caption is measured on a copy: the live region says nothing.
      var probe = el("p", "paper-says");
      panel.insertBefore(probe, says);
      says.style.minHeight = "";
      var high = 0;
      scene.steps.concat({ say: HINT }).forEach(function (step) { rich(probe, step.say); high = Math.max(high, probe.offsetHeight); });
      panel.removeChild(probe);
      says.style.minHeight = high + "px";
    }
    // Step `n` at its end.
    function still(n) { moving = false; if (width) view.still(n); }

    function words() {
      counter.textContent = (at + 1) + " / " + (last + 1);
      var say = at < 0 ? HINT : scene.steps[at].say;
      if (says.dataset.say !== say) { says.dataset.say = say; rich(says, say); }
      backBtn.disabled = at <= 0;
      nextBtn.disabled = at === last;
      // A link that goes drops the focus and its keys, so the panel takes them.
      if (onward && at !== last && document.activeElement === onward) panel.focus({ preventScroll: true });
      if (onward) onward.hidden = at !== last;
      againBtn.disabled = at === FIRST;
      dots.forEach(function (b, k) {
        b.className = "paper-step" + (k < at ? " done" : k === at ? " now" : "");
        b.tabIndex = k === Math.max(0, at) ? 0 : -1;
        if (k === at) b.setAttribute("aria-current", "step"); else b.removeAttribute("aria-current");
      });
      if (marks.contains(document.activeElement)) dots[Math.max(0, at)].focus({ preventScroll: true });
      // A disabled button drops the keys, so the panel takes the focus.
      if (document.activeElement && document.activeElement.disabled && panel.contains(document.activeElement)) panel.focus({ preventScroll: true });
    }
    function setPlaying(on) {
      playing = on;
      clearTimeout(timer);
      playBtn.textContent = on ? "Pause" : "Play";
    }
    // A step on its way still goes to its end.
    function stop() { if (playing) setPlaying(false); }
    function play() {
      if (reduced) return;
      players.forEach(function (p) { p.stop(); });
      setPlaying(true);
      if (!moving) go(at === last ? 0 : at + 1, true);
    }
    // A step is complete: when playing, the next one follows.
    function rest() {
      clearTimeout(timer);
      if (!playing) return;
      if (at === last) { setPlaying(false); return; }
      var same = scene.steps[at + 1].say === scene.steps[at].say;
      timer = setTimeout(function () { if (playing) go(at + 1, true); }, (same ? SAME : readMs(scene.steps[at].say)) / speed);
    }
    function go(n, animate) {
      at = Math.max(FIRST, Math.min(last, n));
      var mine = ++token;
      words();
      if (!animate || reduced || at < 0 || !width) { still(at); rest(); return; }
      var begin = null, ms = (view.begin(at) ? MOVE : SETTLE) / speed;
      view.fly(0);
      moving = true;
      requestAnimationFrame(function frame(now) {
        if (mine !== token) return;
        if (begin === null) begin = now;
        var t = Math.min(1, (now - begin) / ms);
        view.fly(t < 0.5 ? 2 * t * t : 1 - 2 * (1 - t) * (1 - t));
        if (t < 1) { requestAnimationFrame(frame); return; }
        still(at);
        rest();
      });
    }
    function restart() { stop(); go(FIRST, false); }

    panel.addEventListener("keydown", function (e) {
      if (e.altKey || e.ctrlKey || e.metaKey || e.shiftKey || sideways(e.target)) return;
      if (e.key === " " && !reduced && e.target === panel) { playBtn.click(); e.preventDefault(); }
      else if (e.key === "ArrowRight") { nextBtn.click(); e.preventDefault(); }
      else if (e.key === "ArrowLeft") { backBtn.click(); e.preventDefault(); }
      else if (e.key === "Home" || e.key === "End") { stop(); go(e.key === "End" ? last : 0, false); e.preventDefault(); }
    });

    // A new width, or the font that arrives: measure and draw again.
    function again() { layout(); token++; still(at); rest(); }
    layout();
    go(FIRST, false);
    if (window.ResizeObserver) new ResizeObserver(function () { if (stage.clientWidth !== width) again(); }).observe(stage);
    if (document.fonts) document.fonts.ready.then(again);
    players.push({ stop: stop });
  }

  var mounts = document.querySelectorAll("[data-scene]");
  mounts.forEach(function (mount, k) {
    var scene = data.scenes[mount.dataset.scene];
    if (scene) player(mount, scene, k === mounts.length - 1);
  });
  document.addEventListener("visibilitychange", function () {
    if (document.hidden) players.forEach(function (p) { p.stop(); });
  });
})();
